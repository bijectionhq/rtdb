use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use logkeeper::KeeperPort;
use logkeeper_contract::{
    DbRef, Digest32, EvidenceVerifier, Lsn, MemberReadKind, Predecessor, ReadOutcome, Refusal, Refusals,
    SegmentId, SegmentRef, chain_base, chain_step,
};
use logkeeper_proto::{SegRefusal, SegReply, SegRequest};
use rtdb_blob::ObjectKey;
use rtdb_value::error::Result;
use rtdb_value::stretch::Stretch;

use super::{RecoveryHistory, ship_step::{continues, may_ship}};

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
        &self, segment: &SegmentRef, successor: &SegmentRef, verifier: &dyn EvidenceVerifier,
    ) -> Result<()> {
        let Predecessor::Segment { id, base, end, chain, members, fence, .. } = &successor.genesis.predecessor
        else { return Err(crate::log_error(Refusal::InvalidBasis)); };
        for named in [segment, successor] { crate::same_policy(verifier, named.members())?; }
        let replication = verifier.now().replication();
        let sound = segment.consistent() && segment.genesis.well_formed_with_replication(replication)
            && successor.consistent() && successor.genesis.well_formed_with_replication(replication);
        let linked = segment.db().same_database(successor.db())
            && *id == segment.id && *base == segment.genesis.base && members.as_slice() == segment.members();
        // The fence of a segment that the successor doesn't name is not looked at.
        if !may_ship(sound, linked, true) { return Err(crate::log_error(Refusal::InvalidBasis)); }
        let quorum = replication.quorum();
        let (fenced, fenced_chain) = crate::database_scope::kept_fenced_end(verifier, segment, fence)?;
        if !may_ship(sound, linked, (fenced, fenced_chain) == (*end, *chain)) {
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
        //
        // Only the end of the chain is authenticated, so a wrong page shows no earlier than there and names no member.
        // Each member leads one attempt, and one faulty member cannot keep the segment from the history.
        let mut failed = crate::log_error(Refusal::Corrupted);
        for lead in 0..segment.members().len() {
            match self.boundaries(segment, quorum, lead, *base, *end).await {
                Ok((boundaries, chain)) if chain == fenced_chain => {
                    for (first, last, previous, expected) in boundaries {
                        let (bytes, next) = self.read_chunk(segment, quorum, lead, first, last, previous).await?;
                        if next != expected {
                            return Err(crate::log_error(Refusal::Corrupted));
                        }
                        self.history.ship(&keys.chunk(first)?, bytes).await?;
                    }
                    self.history.ship(&manifest, encoded).await?;
                    return Ok(());
                }
                Ok(_) => failed = crate::log_error(Refusal::Corrupted),
                Err(error) => failed = error,
            }
        }
        Err(failed)
    }

    /// The chain before and after each chunk, read from `lead` first, and the chain at `end`.
    async fn boundaries(
        &self, segment: &SegmentRef, quorum: usize, lead: usize, base: Lsn, end: Lsn,
    ) -> Result<(Vec<(Lsn, Lsn, Digest32, Digest32)>, Digest32)> {
        let mut chain = chain_base(segment.id);
        let mut boundaries = Vec::new();
        for (first, last) in chunks(base, end)? {
            let (_, next) = self.read_chunk(segment, quorum, lead, first, last, chain).await?;
            boundaries.push((first, last, chain, next));
            chain = next;
        }
        Ok((boundaries, chain))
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

    /// Reads one chunk, asking `lead` first. A trim base or a failed check is one member's vote, and only a quorum of them
    /// ends the read as trimmed or corrupted.
    async fn read_chunk(
        &self, segment: &SegmentRef, quorum: usize, lead: usize, first: Lsn, last: Lsn, mut chain: Digest32,
    ) -> Result<(Bytes, Digest32)> {
        let mut bytes = BytesMut::new();
        let mut next = first;
        while next <= last {
            let mut page = None;
            let mut tally = Refusals::new(quorum);
            let max = (last.0 - next.0 + 1) as u32;
            let (before, from_lead) = segment.members().split_at(lead);
            for member in from_lead.iter().chain(before) {
                let request = SegRequest::Read { segment: segment.id, from: next, max };
                match self.port.call_member(member, request).await {
                    Ok(SegReply::Records { chain: previous, records, .. })
                        if continues(previous == chain, records.len(), max as usize,
                            records.iter().enumerate().all(|(offset, (position, record))|
                                position.0 == next.0 + offset as u64 && record.masking_matches_sealed())) =>
                    {
                        page = Some(records);
                        break;
                    }
                    Ok(SegReply::Refused(SegRefusal::PlainRootMismatch { .. })) => {
                        tally.observe(next.0, MemberReadKind::Corrupted);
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
    let mut rest = Stretch::new(base.0, end.0).filter(|all| all.len() <= crate::seal_pack::MAX_RECORDS)
        .ok_or_else(|| crate::log_error(Refusal::InvalidBasis))?;
    Ok(std::iter::from_fn(move || {
        let (chunk, after) = rest.cut(CHUNK_RECORDS);
        rest = after;
        chunk.ends().map(|(first, last)| (Lsn(first), Lsn(last)))
    }))
}

#[cfg(test)]
mod tests;
