//! What describes a segment that no keeper describes any more.
//!
//! A drop needs the genesis of its segment. Every archive pack carries it. An empty segment has no pack, so
//! the scoped head saves its genesis when it rolls or parks. The segment id binds that exact header. A copy
//! counts only once every keeper is proven to store nothing of the segment. Until then a keeper can describe
//! it, and the records it returns name the keys that the drop punctures.

use std::{collections::BTreeMap, sync::Mutex};

use logkeeper_contract::{
    BoxFuture, Checkpoint, Lsn, Predecessor, ReadResult, Cause, SegmentId, SegmentRef,
};
use rtdb_log::unread::ArchivedAbsence;
use rtdb_log::{DatabaseLog, ProvenRoot, SegmentKeyState, SegmentRetirementProbe, unread::DestroyedStores};
use rtdb_unit_store::unit_store::UnitStore;

use crate::seal_archive::Archive;

#[path = "segment_description_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod segment_description_step;

use segment_description_step::{Archived, Recall, Told};

/// The archive of one domain, and the operator's records of keeper stores that no longer exist.
#[derive(Clone, Copy)]
pub struct SegmentDescriptions<'a> {
    pub store: &'a UnitStore,
    pub domain: &'a str,
    pub destroyed: &'a dyn DestroyedStores,
}

/// What one pass has proved of the segments that no keeper describes, by [`segment_description_step::proof_key`].
pub struct DescriptionPass<'a> {
    descriptions: SegmentDescriptions<'a>,
    log: &'a DatabaseLog,
    proofs: Mutex<BTreeMap<(u128, u64), ArchivedAbsence>>,
}

impl DescriptionPass<'_> {
    fn remembered(&self, key: (u128, u64)) -> ReadResult<Option<ArchivedAbsence>> {
        Ok(self.proofs.lock().map_err(|_| Cause::Corrupted)?.get(&key).cloned())
    }

    fn remember(&self, key: (u128, u64), proof: &ArchivedAbsence) -> ReadResult<()> {
        self.proofs.lock().map_err(|_| Cause::Corrupted)?.insert(key, proof.clone());
        Ok(())
    }
}

impl DescriptionPass<'_> {
    pub fn lookup<'a>(&'a self, id: SegmentId, base: Lsn, end: Lsn) -> BoxFuture<'a, ReadResult<Option<ArchivedAbsence>>> {
        Box::pin(async move {
            let key = segment_description_step::proof_key(id.0, end.0);
            let cached = self.remembered(key)?;
            let held = cached.as_ref().map(|proof| proof.segment().genesis.base.0);
            match segment_description_step::recall(held, base.0) {
                Recall::Contradicted => return Err(Cause::Corrupted),
                Recall::Proven => return Ok(cached),
                Recall::Unknown => {}
            }
            let proof = self.descriptions.unheld(self.log, id, base, end).await?;
            if let Some(unheld) = &proof { self.remember(key, unheld)?; }
            Ok(proof)
        })
    }
}

impl SegmentDescriptions<'_> {
    /// One reclamation pass can cross the same missing predecessor for a checkpoint,
    /// an older drop and the covered keys. Only complete proofs survive each lookup.
    pub fn source<'a>(&'a self, log: &'a DatabaseLog) -> DescriptionPass<'a> {
        DescriptionPass { descriptions: *self, log, proofs: Mutex::new(BTreeMap::new()) }
    }

    /// [`DatabaseLog::probe_parked_retirement`], or the archive where no keeper describes the segment. `root` is `None` only where
    /// its object is gone because a newer root replaced it. A live key is then undropped, and no checkpoint is named.
    pub async fn probe_parked(
        &self, log: &DatabaseLog, checkpoint: &Checkpoint, root: Option<&ProvenRoot>, source: &DescriptionPass<'_>,
    ) -> ReadResult<Option<SegmentRetirementProbe>> {
        let probe = log.probe_parked_retirement(checkpoint, root).await;
        let header = checkpoint.genesis();
        self.or_archived(log, header.id(), header.base, checkpoint.through, probe, source).await
    }

    /// [`DatabaseLog::probe_predecessor_retirement`], or the archive where no keeper describes the segment.
    pub async fn probe_predecessor(
        &self, log: &DatabaseLog, above: &SegmentRef, source: &DescriptionPass<'_>,
    ) -> ReadResult<Option<SegmentRetirementProbe>> {
        let Predecessor::Segment { id, base, end, .. } = &above.genesis.predecessor else { return Ok(None) };
        let probe = log.probe_predecessor_retirement(above).await;
        self.or_archived(log, *id, *base, *end, probe, source).await
    }

    /// The segment of one journal row, whose key lives: [`DatabaseLog::segment_at_base`], or the archive where no keeper
    /// describes it.
    pub async fn recorded(
        &self, log: &DatabaseLog, id: SegmentId, base: Lsn, end: Lsn, source: &DescriptionPass<'_>,
    ) -> ReadResult<Option<SegmentRef>> {
        let described = log.segment_at_base(id, base).await;
        self.or_stored(log, id, base, end, described, source).await
    }

    /// The checkpoint itself supplies the requested header. It does not certify store absence.
    pub async fn checkpoint(
        &self, log: &DatabaseLog, checkpoint: &Checkpoint, source: &DescriptionPass<'_>,
    ) -> ReadResult<Option<SegmentRef>> {
        let header = checkpoint.genesis();
        if !rtdb_log::log_address::names(&header.log_ref, &log.db) { return Err(Cause::InvalidBasis); }
        let described = log.segments().genesis(&header.log_ref, header.id(), &header.members).await.map(Some);
        self.or_stored(log, header.id(), header.base, checkpoint.through, described, source).await
    }

    async fn or_stored(
        &self, log: &DatabaseLog, id: SegmentId, base: Lsn, end: Lsn, described: ReadResult<Option<SegmentRef>>,
        source: &DescriptionPass<'_>,
    ) -> ReadResult<Option<SegmentRef>> {
        if !segment_description_step::asks_archive(told_of(&described)) { return described; }
        let archived = self.archived(log, id, base, end, source).await?;
        let segment = archived.map(archived_segment).and_then(segment_description_step::segment_of);
        segment_description_step::or_keepers(segment, described)
    }

    async fn or_archived(
        &self, log: &DatabaseLog, id: SegmentId, base: Lsn, end: Lsn, probe: ReadResult<Option<SegmentRetirementProbe>>,
        source: &DescriptionPass<'_>,
    ) -> ReadResult<Option<SegmentRetirementProbe>> {
        if !matches!(&probe, Ok(Some(SegmentRetirementProbe::Unresolved { key: SegmentKeyState::Live, .. })) | Err(Cause::Unreachable)) {
            return probe;
        }
        let archived = self.archived(log, id, base, end, source).await?;
        segment_description_step::or_keepers(archived, probe)
    }

    async fn archived(
        &self, log: &DatabaseLog, id: SegmentId, base: Lsn, end: Lsn, source: &DescriptionPass<'_>,
    ) -> ReadResult<Option<SegmentRetirementProbe>> {
        let Some(unheld) = source.lookup(id, base, end).await? else { return Ok(None) };
        let found = unheld.segment();
        if !segment_description_step::is_asked((found.id.0, found.genesis.base.0), (id.0, base.0)) { return Err(Cause::Corrupted); }
        log.probe_unheld_retirement(&unheld).await.map(Some)
    }

    /// A named genesis together with the evidence of every store. No copy or an
    /// incomplete inspection leaves the keeper read authoritative.
    pub async fn unheld(
        &self, log: &DatabaseLog, id: SegmentId, base: Lsn, end: Lsn,
    ) -> ReadResult<Option<ArchivedAbsence>> {
        if base > end {
            return log.probe_empty_segment(id, base, end, self.destroyed).await;
        }
        let archive = Archive::new(self.store, self.domain, log.database(), log.verifier.now().replication());
        let Some(frame) = archive.cut(base).await.map_err(rtdb_log::refusal::evidence_read_error)? else { return Ok(None); };
        if frame.witness.genesis.id() != id { return Ok(None); }
        if frame.witness.genesis.base != base { return Err(Cause::Corrupted); }
        log.probe_stored_nowhere(id, end, frame.witness.genesis, self.destroyed).await
    }
}

fn told_of(described: &ReadResult<Option<SegmentRef>>) -> Told {
    match described {
        Ok(segment) => segment_description_step::told(segment.is_some()),
        Err(refusal) => told_by(refusal),
    }
}

fn told_by(refusal: &Cause) -> Told {
    match refusal {
        Cause::Unreachable => Told::Unreachable,
        Cause::NotFound | Cause::Punctured | Cause::Lapsed => Told::Gone,
        _ => Told::Refused,
    }
}

fn archived_segment(probe: SegmentRetirementProbe) -> Archived<SegmentRef> {
    match probe {
        SegmentRetirementProbe::Undropped { segment, .. } => Archived::Undropped(segment),
        SegmentRetirementProbe::Tombstoned { opened } => Archived::Tombstoned(opened),
        SegmentRetirementProbe::Unresolved { .. } => Archived::Unresolved,
    }
}
