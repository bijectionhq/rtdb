//! What describes a segment that no keeper describes any more.
//!
//! A drop needs the genesis of its segment, and only the segment's keepers return it. Every pack of the segment in the
//! archive holds the same genesis, and the id of the segment is the digest of its header, so a copy needs no other witness. A
//! copy counts only once every keeper of the segment is proven to store nothing of it: until then a keeper can describe it,
//! and the records that it returns name the keys that the drop punctures.

use logkeeper_contract::{Checkpoint, Lsn, Predecessor, ReadResult, Refusal, RootFetch, SegmentId, SegmentRef};
use rtdb_log::{DatabaseLog, SegmentKeyState, SegmentRetirementProbe, unread::DestroyedStores};
use rtdb_unit_store::unit_store::UnitStore;

use crate::seal_archive::Archive;

/// The archive of one domain, and the operator's records of keeper stores that no longer exist.
#[derive(Clone, Copy)]
pub struct SegmentDescriptions<'a> {
    pub store: &'a UnitStore,
    pub domain: &'a str,
    pub destroyed: &'a dyn DestroyedStores,
}

impl SegmentDescriptions<'_> {
    /// [`DatabaseLog::probe_parked_retirement`], or the archive where no keeper describes the segment.
    pub async fn probe_parked(
        &self, log: &DatabaseLog, checkpoint: &Checkpoint, roots: &dyn RootFetch,
    ) -> ReadResult<Option<SegmentRetirementProbe>> {
        let probe = log.probe_parked_retirement(checkpoint, roots).await;
        let header = checkpoint.genesis();
        self.or_archived(log, header.id(), header.base, checkpoint.through, probe).await
    }

    /// [`DatabaseLog::probe_predecessor_retirement`], or the archive where no keeper describes the segment.
    pub async fn probe_predecessor(&self, log: &DatabaseLog, above: &SegmentRef) -> ReadResult<Option<SegmentRetirementProbe>> {
        let Predecessor::Segment { id, base, end, .. } = &above.genesis.predecessor else { return Ok(None) };
        let probe = log.probe_predecessor_retirement(above).await;
        self.or_archived(log, *id, *base, *end, probe).await
    }

    /// The segment of one journal row, whose key lives: [`DatabaseLog::segment_at_base`], or the archive where no keeper
    /// describes it.
    pub async fn recorded(&self, log: &DatabaseLog, id: SegmentId, base: Lsn, end: Lsn) -> ReadResult<Option<SegmentRef>> {
        let described = log.segment_at_base(id, base).await;
        if !matches!(&described, Ok(None) | Err(Refusal::Unreachable)) { return described; }
        match self.archived(log, id, base, end).await {
            Some(SegmentRetirementProbe::Undropped { segment, .. } | SegmentRetirementProbe::Tombstoned { opened: Some(segment) }) =>
                Ok(Some(segment)),
            _ => described,
        }
    }

    async fn or_archived(
        &self, log: &DatabaseLog, id: SegmentId, base: Lsn, end: Lsn, probe: ReadResult<Option<SegmentRetirementProbe>>,
    ) -> ReadResult<Option<SegmentRetirementProbe>> {
        if !matches!(&probe, Ok(Some(SegmentRetirementProbe::Unresolved { key: SegmentKeyState::Live, .. })) | Err(Refusal::Unreachable)) {
            return probe;
        }
        match self.archived(log, id, base, end).await {
            Some(described) => Ok(Some(described)),
            None => probe,
        }
    }

    /// `None` where the archive holds no copy, or a keeper may still store the segment. An archive or a proof that does not
    /// answer leaves the keepers' answer as it was.
    async fn archived(&self, log: &DatabaseLog, id: SegmentId, base: Lsn, end: Lsn) -> Option<SegmentRetirementProbe> {
        let described = async {
            let archive = Archive::new(self.store, self.domain, log.database(), log.verifier.now().replication());
            let Some(frame) = archive.cut(base).await? else { return Ok(None); };
            // An empty segment has no pack, and the one found there belongs to another.
            if frame.witness.genesis.id() != id { return Ok(None); }
            log.probe_stored_nowhere(id, end, frame.witness.genesis, self.destroyed).await
        }.await;
        described.unwrap_or_else(|error: rtdb_value::error::Anomaly| {
            tracing::warn!(database = %log.database(), segment = %id.0, code = %error.code.name,
                "The archive could not describe a segment without keepers");
            None
        })
    }
}
