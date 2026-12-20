use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use logkeeper::KeeperPort;
use logkeeper_contract::{
    DbRef, Digest32, IdentityVerifier, Lsn, MemberReadKind, MemberReadTally, Predecessor, ReadOutcome, Refusal,
    SegmentId, SegmentRef, chain_base, chain_step,
};
use logkeeper_proto::{SegRefusal, SegReply, SegRequest};
use rtdb_blob::ObjectKey;
use rtdb_value::error::Result;

use super::RecoveryHistory;

const CHUNK_RECORDS: u64 = 16;
const SEGMENT_TAG: &[u8] = b"rtdb/recovery-segment/v1\0";

/// A passive shipper over the authenticated keeper port and the cell's recovery history bucket.
#[derive(Clone)]
pub struct SegmentShipper {
    port: Arc<dyn KeeperPort>,
    history: RecoveryHistory,
}

impl SegmentShipper {
    pub fn new(port: Arc<dyn KeeperPort>, history: RecoveryHistory) -> Self {
        Self { port, history }
    }

    /// The installed successor supplies the fence of this predecessor. Only the exact chain
    /// that fence authenticates is published, in the encoded ciphertext returned by keepers.
    pub async fn ship_predecessor(
        &self, segment: &SegmentRef, successor: &SegmentRef, verifier: &dyn IdentityVerifier,
    ) -> Result<()> {
        let Predecessor::Segment { id, base, end, chain, members, fence, .. } = &successor.genesis.predecessor
        else { return Err(crate::log_error(Refusal::InvalidBasis)); };
        let replication = verifier.replication();
        if !segment.consistent() || !segment.genesis.well_formed_with_replication(replication)
            || !successor.consistent() || !successor.genesis.well_formed_with_replication(replication)
            || !segment.db().same_database(successor.db())
            || *id != segment.id || *base != segment.genesis.base || members.as_slice() != segment.members()
        {
            return Err(crate::log_error(Refusal::InvalidBasis));
        }
        let quorum = replication.quorum();
        let (fenced, fenced_chain) = crate::fenced_end(verifier, segment, fence.clone())?;
        if (fenced, fenced_chain) != (*end, *chain) {
            return Err(crate::log_error(Refusal::InvalidBasis));
        }

        let keys = SegmentKeys::new(segment.db(), *id);
        let manifest = keys.manifest()?;
        let genesis = segment.genesis.bytes();
        let mut encoded = Vec::from(SEGMENT_TAG);
        encoded.put_u64(end.0);
        encoded.extend_from_slice(chain);
        encoded.put_u32(u32::try_from(genesis.len()).map_err(|_| crate::log_error(Refusal::Corrupted))?);
        encoded.extend_from_slice(&genesis);
        fence.put(&mut encoded);
        let encoded = Bytes::from(encoded);
        if self.history.already_shipped(&manifest, &encoded).await? {
            return Ok(());
        }

        // Authenticate the full chain before writing any immutable chunk. Then bind every uploaded
        // chunk to its boundaries in that verified chain. A retry can prove exactly the same bytes,
        // even when a different member supplies the read.
        let mut chain = chain_base(segment.id);
        let mut boundaries = Vec::new();
        for (first, last) in chunks(*base, *end)? {
            let (_, next) = self.read_chunk(segment, quorum, first, last, chain).await?;
            boundaries.push((first, last, chain, next));
            chain = next;
        }
        if chain != fenced_chain {
            return Err(crate::log_error(Refusal::Corrupted));
        }
        for (first, last, previous, expected) in boundaries {
            let (bytes, next) = self.read_chunk(segment, quorum, first, last, previous).await?;
            if next != expected {
                return Err(crate::log_error(Refusal::Corrupted));
            }
            self.history.ship(&keys.chunk(first)?, bytes).await?;
        }
        self.history.ship(&manifest, encoded).await?;
        Ok(())
    }

    /// The drop journal supplies the same extent after a crash. Tombstone every slot, including
    /// the manifest, before reporting deletion of the regional copy.
    pub(crate) async fn retire(&self, db: &DbRef, id: SegmentId, base: Lsn, end: Lsn) -> Result<()> {
        let ranges = chunks(base, end)?;
        let keys = SegmentKeys::new(db, id);
        self.history.retire(&keys.manifest()?).await?;
        for (first, _) in ranges {
            self.history.retire(&keys.chunk(first)?).await?;
        }
        Ok(())
    }

    async fn read_chunk(
        &self, segment: &SegmentRef, quorum: usize, first: Lsn, last: Lsn, mut chain: Digest32,
    ) -> Result<(Bytes, Digest32)> {
        let mut bytes = BytesMut::new();
        let mut next = first;
        while next <= last {
            let mut page = None;
            let mut tally = MemberReadTally::new(quorum);
            let max = (last.0 - next.0 + 1) as u32;
            for member in segment.members() {
                let request = SegRequest::Read { segment: segment.id, from: next, max };
                match self.port.call_member(member, request).await {
                    Ok(SegReply::Records { chain: previous, records, .. })
                        if previous == chain && !records.is_empty() && records.len() <= max as usize
                            && records.iter().enumerate().all(|(offset, (position, record))|
                                position.0 == next.0 + offset as u64 && record.masking_matches_sealed()) =>
                    {
                        page = Some(records);
                        break;
                    }
                    Ok(SegReply::Refused(SegRefusal::PlainRootMismatch { .. })) => {
                        return Err(crate::log_error(Refusal::Corrupted));
                    }
                    Ok(SegReply::Refused(SegRefusal::Busy)) => {
                        tally.observe(next.0, MemberReadKind::Busy);
                    }
                    Ok(SegReply::Refused(SegRefusal::NotInScope)) => {
                        tally.observe(next.0, MemberReadKind::NotInScope);
                    }
                    Ok(SegReply::Refused(SegRefusal::Fenced | SegRefusal::Expired)) => {
                        tally.observe(next.0, MemberReadKind::Tombstoned);
                    }
                    Ok(SegReply::Refused(SegRefusal::Trimmed { base })) => {
                        tally.observe(next.0, MemberReadKind::Trimmed(base.0));
                    }
                    Ok(SegReply::Refused(SegRefusal::NotFound)) => {
                        tally.observe(next.0, MemberReadKind::NotFound);
                    }
                    _ => tally.observe(next.0, MemberReadKind::Unavailable),
                }
            }
            let Some(records) = page else {
                let refusal = match tally.resolve() {
                    ReadOutcome::NotInScope => Refusal::NotInScope,
                    // This ciphertext reader has no key-home observation. The writer
                    // can skip a retry only from the settled journal for this extent.
                    ReadOutcome::Tombstoned => Refusal::Unreachable,
                    ReadOutcome::Trimmed { base } => Refusal::Trimmed { base: Lsn(base) },
                    ReadOutcome::Corrupted => Refusal::Corrupted,
                    ReadOutcome::Missing => Refusal::NotFound,
                    ReadOutcome::Busy => Refusal::Busy,
                    ReadOutcome::Held | ReadOutcome::Unavailable => Refusal::Unreachable,
                };
                return Err(crate::log_error(refusal));
            };
            for (_, record) in records {
                chain = chain_step(&chain, &record);
                let length = u32::try_from(record.bytes.len()).map_err(|_| crate::log_error(Refusal::Corrupted))?;
                bytes.put_u32(length);
                bytes.extend_from_slice(&record.plain_commit);
                bytes.extend_from_slice(&record.bytes);
                next = crate::segment_log::next(next)?;
            }
        }
        Ok((bytes.freeze(), chain))
    }
}

struct SegmentKeys(String);

impl SegmentKeys {
    fn new(db: &DbRef, segment: SegmentId) -> Self {
        Self(format!("log/{:032x}/segments/{:032x}", db.db.0, segment.0))
    }

    fn manifest(&self) -> rtdb_blob::error::Result<ObjectKey> {
        ObjectKey::new(format!("{}/manifest", self.0))
    }

    fn chunk(&self, first: Lsn) -> rtdb_blob::error::Result<ObjectKey> {
        ObjectKey::new(format!("{}/chunks/{:016x}", self.0, first.0))
    }
}

fn chunks(base: Lsn, end: Lsn) -> Result<impl Iterator<Item = (Lsn, Lsn)>> {
    if base.0 == 0 || end.0 < base.0 - 1 || end.0 - (base.0 - 1) > crate::seal_pack::MAX_RECORDS {
        return Err(crate::log_error(Refusal::InvalidBasis));
    }
    Ok((base.0..=end.0).step_by(CHUNK_RECORDS as usize)
        .map(move |first| (Lsn(first), Lsn(first.saturating_add(CHUNK_RECORDS - 1).min(end.0)))))
}

#[cfg(test)]
mod tests;
