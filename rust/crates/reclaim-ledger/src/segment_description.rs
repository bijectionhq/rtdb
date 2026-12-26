//! What describes a segment that no keeper describes any more.
//!
//! A drop needs the genesis of its segment. Every archive pack carries it. An empty segment has no pack, so
//! the scoped head saves its genesis when it rolls or parks. The segment id binds that exact header. A copy
//! counts only once every keeper is proven to store nothing of the segment. Until then a keeper can describe
//! it, and the records it returns name the keys that the drop punctures.

use std::{collections::BTreeMap, sync::Mutex};

use logkeeper_contract::{
    BoxFuture, Checkpoint, Lsn, Predecessor, ReadResult, Refusal, RootFetch, SegmentId, SegmentRef, UnheldSegment, UnheldSource,
};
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
    /// One reclamation pass can cross the same missing predecessor for a checkpoint,
    /// an older drop and the covered keys. Only complete proofs survive each lookup.
    pub fn source<'a>(&'a self, log: &'a DatabaseLog) -> impl UnheldSource + 'a {
        struct Pass<'a> {
            descriptions: SegmentDescriptions<'a>,
            log: &'a DatabaseLog,
            proofs: Mutex<BTreeMap<(u128, u64), UnheldSegment>>,
        }

        impl UnheldSource for Pass<'_> {
            fn lookup<'a>(&'a self, id: SegmentId, base: Lsn, end: Lsn) -> BoxFuture<'a, ReadResult<Option<UnheldSegment>>> {
                Box::pin(async move {
                    let key = (id.0, end.0);
                    let cached = self.proofs.lock().map_err(|_| Refusal::Corrupted)?.get(&key).cloned();
                    if let Some(proof) = cached {
                        if proof.segment().genesis.base != base { return Err(Refusal::Corrupted); }
                        return Ok(Some(proof));
                    }
                    let proof = self.descriptions.unheld(self.log, id, base, end).await?;
                    if let Some(unheld) = &proof {
                        self.proofs.lock().map_err(|_| Refusal::Corrupted)?.insert(key, unheld.clone());
                    }
                    Ok(proof)
                })
            }
        }

        Pass { descriptions: *self, log, proofs: Mutex::new(BTreeMap::new()) }
    }

    /// [`DatabaseLog::probe_parked_retirement`], or the archive where no keeper describes the segment.
    pub async fn probe_parked(
        &self, log: &DatabaseLog, checkpoint: &Checkpoint, roots: &dyn RootFetch, source: &dyn UnheldSource,
    ) -> ReadResult<Option<SegmentRetirementProbe>> {
        let probe = log.probe_parked_retirement_past(checkpoint, roots, source).await;
        let header = checkpoint.genesis();
        self.or_archived(log, header.id(), header.base, checkpoint.through, probe, source).await
    }

    /// [`DatabaseLog::probe_predecessor_retirement`], or the archive where no keeper describes the segment.
    pub async fn probe_predecessor(
        &self, log: &DatabaseLog, above: &SegmentRef, source: &dyn UnheldSource,
    ) -> ReadResult<Option<SegmentRetirementProbe>> {
        let Predecessor::Segment { id, base, end, .. } = &above.genesis.predecessor else { return Ok(None) };
        let probe = log.probe_predecessor_retirement(above).await;
        self.or_archived(log, *id, *base, *end, probe, source).await
    }

    /// The segment of one journal row, whose key lives: [`DatabaseLog::segment_at_base`], or the archive where no keeper
    /// describes it.
    pub async fn recorded(
        &self, log: &DatabaseLog, id: SegmentId, base: Lsn, end: Lsn, source: &dyn UnheldSource,
    ) -> ReadResult<Option<SegmentRef>> {
        let described = log.segment_at_base(id, base).await;
        self.or_stored(log, id, base, end, described, source).await
    }

    /// The checkpoint itself supplies the requested header. It does not certify store absence.
    pub async fn checkpoint(
        &self, log: &DatabaseLog, checkpoint: &Checkpoint, source: &dyn UnheldSource,
    ) -> ReadResult<Option<SegmentRef>> {
        let header = checkpoint.genesis();
        if !header.db.same_database(&log.db) { return Err(Refusal::InvalidBasis); }
        let described = log.segments.genesis(&header.db, header.id(), &header.members).await.map(Some);
        self.or_stored(log, header.id(), header.base, checkpoint.through, described, source).await
    }

    async fn or_stored(
        &self, log: &DatabaseLog, id: SegmentId, base: Lsn, end: Lsn, described: ReadResult<Option<SegmentRef>>,
        source: &dyn UnheldSource,
    ) -> ReadResult<Option<SegmentRef>> {
        if !matches!(&described, Ok(None) | Err(Refusal::Unreachable | Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed)) {
            return described;
        }
        match self.archived(log, id, base, end, source).await? {
            Some(SegmentRetirementProbe::Undropped { segment, .. } | SegmentRetirementProbe::Tombstoned { opened: Some(segment) }) =>
                Ok(Some(segment)),
            _ => described,
        }
    }

    async fn or_archived(
        &self, log: &DatabaseLog, id: SegmentId, base: Lsn, end: Lsn, probe: ReadResult<Option<SegmentRetirementProbe>>,
        source: &dyn UnheldSource,
    ) -> ReadResult<Option<SegmentRetirementProbe>> {
        if !matches!(&probe, Ok(Some(SegmentRetirementProbe::Unresolved { key: SegmentKeyState::Live, .. })) | Err(Refusal::Unreachable)) {
            return probe;
        }
        match self.archived(log, id, base, end, source).await? {
            Some(described) => Ok(Some(described)),
            None => probe,
        }
    }

    async fn archived(
        &self, log: &DatabaseLog, id: SegmentId, base: Lsn, end: Lsn, source: &dyn UnheldSource,
    ) -> ReadResult<Option<SegmentRetirementProbe>> {
        let Some(unheld) = source.lookup(id, base, end).await? else { return Ok(None) };
        if unheld.segment().id != id || unheld.segment().genesis.base != base { return Err(Refusal::Corrupted); }
        log.probe_unheld_retirement(&unheld).await.map(Some)
    }

    /// A named genesis together with the evidence of every store. No copy or an
    /// incomplete inspection leaves the keeper read authoritative.
    pub async fn unheld(
        &self, log: &DatabaseLog, id: SegmentId, base: Lsn, end: Lsn,
    ) -> ReadResult<Option<UnheldSegment>> {
        if base > end {
            return log.probe_empty_segment(id, base, end, self.destroyed).await;
        }
        let archive = Archive::new(self.store, self.domain, log.database(), log.verifier.now().replication());
        let Some(frame) = archive.cut(base).await.map_err(rtdb_log::refusal::evidence_read_error)? else { return Ok(None); };
        if frame.witness.genesis.id() != id { return Ok(None); }
        if frame.witness.genesis.base != base { return Err(Refusal::Corrupted); }
        log.probe_stored_nowhere(id, end, frame.witness.genesis, self.destroyed).await
    }
}
