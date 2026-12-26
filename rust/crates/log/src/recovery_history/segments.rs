use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use logkeeper::{KeeperInspection, KeeperPort};
use logkeeper_contract::{DbRef, EvidenceVerifier, Lsn, Predecessor, Refusal, SegmentId, SegmentRef};
use rtdb_blob::ObjectKey;
use rtdb_value::error::Result;
use rtdb_value::stretch::Stretch;

use super::{RecoveryHistory, ship_step::{continues, may_ship}};

const CHUNK_RECORDS: u64 = 16;
// Only this publication certifies that Logkeeper also checked every plain
// commitment. Keep the same object names so retirement fences every writer.
const SEGMENT_TAG: &[u8] = b"rtdb/recovery-segment/v2\0";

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
        let linked = segment.db().same_database(successor.db())
            && *id == segment.id && *base == segment.genesis.base && members.as_slice() == segment.members();
        if !linked { return Err(crate::log_error(Refusal::InvalidBasis)); }
        let source = self.keepers.ciphertext(segment, fence, verifier).map_err(crate::log_error)?;
        if !may_ship(sound, linked, (source.end(), source.chain()) == (*end, *chain)) {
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

        // RTDB owns object extents and their durable encoding. The same
        // partition is used by retirement, including the final short chunk.
        let ranges = chunks(*base, *end)?;
        let mut export = source.authenticate(CHUNK_RECORDS as u32).await.map_err(crate::log_error)?;
        for (first, last) in ranges {
            let records = export.next_chunk().await.map_err(crate::log_error)?
                .ok_or_else(|| crate::log_error(Refusal::Corrupted))?;
            let linked = records.first().is_some_and(|(at, _)| *at == first);
            let in_order = records.last().is_some_and(|(at, _)| *at == last);
            if !continues(linked, records.len(), (last.0 - first.0 + 1) as usize, in_order) {
                return Err(crate::log_error(Refusal::Corrupted));
            }
            let mut bytes = BytesMut::new();
            for (_, record) in records {
                let length = u32::try_from(record.bytes.len()).map_err(|_| crate::log_error(Refusal::Corrupted))?;
                bytes.put_u32(length);
                bytes.extend_from_slice(&record.plain_commit);
                bytes.extend_from_slice(&record.bytes);
            }
            self.history.ship(&keys.chunk(first)?, bytes.freeze()).await?;
        }
        if export.next_chunk().await.map_err(crate::log_error)?.is_some() {
            return Err(crate::log_error(Refusal::Corrupted));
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
