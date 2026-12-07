use rtdb_fold_persisted::meta::FoldMetaView;
use logkeeper_contract::{BatchSeal, Head, Lsn, Refusal, SegmentRef, Versioned};
use rtdb_unit_store::seal_archive::{Archive, SegmentRange};
use rtdb_log::seal_pack::{self, malformed as invalid_evidence};
use rtdb_log::{DatabaseLog, log_error, restorable_floor::RestorableFloor, segment_log::{commitment::StoredFrame, next}};
use rtdb_log::writer_seal::WriterSeal;
use rtdb_value::error::{Anomaly, AnomalyCategory, CUT_UNSEALABLE, Result};
use uuid::Uuid;

use super::writer::WriteView;

const ARCHIVE_PAGE: usize = 128;
pub(super) const PACK_RECORDS: u64 = 256;

/// Reads an Exact cut from its segment pack.
pub async fn read_kept_cut(
    store: &dyn rtdb_unit_store::ObjectStore, domain: &str, database: Uuid, at: Lsn,
) -> Result<Option<([u8; 32], WriterSeal)>> {
    Archive::new(store, domain, database).cut(at.0).await
}

impl WriteView<'_> {
    /// Reads a retained frame's stable digest and original seal.
    /// `None` means the frame committed and its seal is pending.
    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<([u8; 32], WriterSeal)>> {
        self.cut_evidence(self.cut_lsn(position)?, None).await
    }

    /// The record a cut at version `position` ends at, through the database's stream map: a seal and a frame are
    /// held by log position (SHARD-v1 §11 F1). Home's multiplexed log (N > 1) holds the frame on whichever stream
    /// carries the version, at the position home appended it in arrival order, which no one offset gives.
    pub(super) fn cut_lsn(&self, position: u64) -> Result<Lsn> {
        let state = self.database.state();
        let version = rtdb_value::coord::Version(position);
        if state.multiplexed() {
            return state.streams.lsn(version)
                .ok_or_else(|| Anomaly::fault("rtdb/version-unmapped", "A version names no record of home's log"));
        }
        state.stream.own_lsn(version)
    }

    /// The evidence of the cut ending at the record `at`.
    pub(super) async fn cut_evidence(&self, at: Lsn, parked: Option<&DatabaseLog>) -> Result<Option<([u8; 32], WriterSeal)>> {
        let state = self.database.state();
        if (at < state.log_floor || self.database.db_log.seat().is_none())
            && let Some(kept) = self.kept_cut(at).await?
        {
            return Ok(Some(kept));
        }
        if at > state.head {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/basis-unretained", "The requested cut is not applied here"));
        }
        // Both are log positions: the predecessor root's `through`, and the record the cut ends at.
        let inherited_through = state.transactions.head().meta.birth_edge().map_or(0, |edge| edge.predecessor.through.0);
        let committed = at.0 > inherited_through;
        let holding = match (self.cut_segment(at).await?, parked) {
            (None, Some(log)) => log.segment_holding(at).await.map_err(log_error)?.map(|segment| (log, segment)),
            (holding, _) => holding,
        };
        if let Some((log, segment)) = holding.filter(|(log, segment)| segment.genesis.db == log.db) {
            match log.frame_batch(&segment, at).await {
                Ok(batch) => {
                    let seal = batch.witness.seal.as_ref().ok_or_else(invalid_evidence)?;
                    let frame = batch.frames.get((at.0 - seal.previous_last.0 - 1) as usize).ok_or_else(invalid_evidence)?;
                    return Ok(Some((frame.opening.header.digest(), batch.witness)));
                }
                Err(error) if matches!(error.category, AnomalyCategory::NotFound | AnomalyCategory::Unavailable) => {}
                Err(error) => return Err(error),
            }
        }
        // A drop can publish the pack while a read of its segment is in flight.
        if let Some(kept) = self.kept_cut(at).await? {
            return Ok(Some(kept));
        }
        if committed { return Ok(None); }
        // A retained frame whose segment is gone has an archive entry before reclamation releases the key.
        Err(Anomaly::new(AnomalyCategory::NotFound, CUT_UNSEALABLE, "The cut has no committed frame in this database's log")
            .with_context("position", at.0.into()))
    }

    pub(super) async fn kept_cut(&self, at: Lsn) -> Result<Option<([u8; 32], WriterSeal)>> {
        let options = &self.database.options;
        read_kept_cut(self.database.store.as_ref(), &options.domain, options.database, at).await
    }

    /// The seal originally stored with the append of the cut at version `position`. A re-sign can change the signed
    /// commit watermark.
    pub(super) async fn original_cut_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        let at = self.cut_lsn(position)?;
        if at < self.database.state().log_floor
            && let Some((_, seal)) = self.kept_cut(at).await?
        {
            return Ok(Some(seal));
        }
        if let Some((log, segment)) = self.cut_segment(at).await?
            && let Some(seal) = Self::original_batch_seal(log, &segment, at).await?
        {
            return Ok(Some(WriterSeal { genesis: segment.genesis, seal: Some(seal) }));
        }
        Ok(self.kept_cut(at).await?.map(|(_, seal)| seal))
    }

    async fn cut_segment(&self, at: Lsn) -> Result<Option<(&DatabaseLog, SegmentRef)>> {
        if at > self.database.state().head {
            return Ok(None);
        }
        let Some(seat) = self.database.db_log.seat() else { return Ok(None) };
        let stand = seat.stand();
        let segment = match stand.newest_first().find(|segment| at >= segment.genesis.base) {
            Some(segment) => Some(segment.clone()),
            None => seat.log.segment_holding(at).await.map_err(log_error)?,
        };
        Ok(segment.filter(|segment| segment.genesis.db == seat.log.db).map(|segment| (&seat.log, segment)))
    }

    async fn original_batch_seal(log: &DatabaseLog, segment: &SegmentRef, at: Lsn) -> Result<Option<BatchSeal>> {
        match log.segments.seal_holding(segment, at).await {
            Ok(seal) => Ok(Some(seal)),
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => Ok(None),
            Err(error) => Err(log_error(error)),
        }
    }

    fn birth_segment(&self, segment: &SegmentRef) -> bool {
        let meta = &self.database.state().transactions.head().meta;
        if let Some(edge) = meta.birth_edge() {
            edge.predecessor.through.0.checked_add(1) == Some(segment.genesis.base.0)
        } else {
            matches!(segment.genesis.predecessor, logkeeper_contract::Predecessor::Empty)
        }
    }

    async fn is_forked_genesis_segment(&self, segment: &SegmentRef) -> Result<bool> {
        match &segment.genesis.predecessor {
            logkeeper_contract::Predecessor::Root {
                basis: logkeeper_contract::RootBasis::Fork { .. } | logkeeper_contract::RootBasis::Lost { .. },
                ..
            } => Ok(true),
            logkeeper_contract::Predecessor::Empty => {
                if let Some(state) = self.database.seat.health.prefix() {
                    return Ok(state.transactions.head().meta.succeeds_loss().is_some());
                }
                Ok(rtdb_unit_store::crypt::lineage::lineage(
                    self.database.store.as_ref(), self.database.options.database,
                ).await?.born_of.is_some())
            }
            _ => Ok(false),
        }
    }

    async fn ensure_durable_fork_birth(
        &self, epoch: super::AppendAuthority, log: &DatabaseLog, segment: &SegmentRef, through: Lsn,
    ) -> Result<()> {
        if through < segment.genesis.base || !self.is_forked_genesis_segment(segment).await? {
            return Ok(());
        }
        if let Some(registers) = &log.scoped_heads {
            if registers.fork_birth(&log.db).await.map_err(log_error)?.is_some() {
                return Ok(());
            }
            let birth = rtdb_log::sealed_frame::SealedBirth::from_batch(log.frame_batch(segment, segment.genesis.base).await?)?;
            registers.publish_fork_birth(&birth).await.map_err(log_error)?;
            return Ok(());
        }
        let options = &self.database.options;
        let archive = Archive::new(self.database.store.as_ref(), &options.domain, options.database);
        if archive.birth().await?.is_some() {
            return Ok(());
        }
        self.archive_birth_batch(epoch, log, segment, &archive).await
    }

    async fn archive_birth_batch(
        &self, epoch: super::AppendAuthority, log: &DatabaseLog, segment: &SegmentRef, archive: &Archive<'_>,
    ) -> Result<()> {
        let at = segment.genesis.base;
        let seals = pack_seals(log, segment, Lsn(at.0 - 1), at, at).await?;
        let last = seals.last().ok_or_else(invalid_evidence)?.last;
        if last != at { return Err(invalid_evidence()); }
        let page = log.segments.read(segment, at, 1).await.map_err(log_error)?;
        let [(position, record)] = <[_; 1]>::try_from(page.records).map_err(|_| invalid_evidence())?;
        if position != at { return Err(invalid_evidence()); }
        let opening = StoredFrame::opening(&record.bytes)?;
        if opening.commitment()? != record.plain_commit || opening.header.birth().is_none() {
            return Err(invalid_evidence());
        }
        let bytes = seal_pack::encode(&segment.genesis, &seals, &[opening])?;
        let publication = self.database.flush_read().publications_under(epoch).publication();
        let birth_range = SegmentRange { first: at.0, last: at.0, segment: segment.id.0 };
        let pack = archive.keep(publication.store.as_ref(), birth_range, bytes).await?;
        publication.keys.publish().await?;
        archive.repair_pack_name(&pack, self.database.options.units.keys(), &publication.keys).await?;
        archive.publish(pack).await
    }

    async fn require_durable_fork_birth(&self, log: &DatabaseLog, segment: &SegmentRef) -> Result<()> {
        if !self.is_forked_genesis_segment(segment).await? {
            return Ok(());
        }
        let durable = match &log.scoped_heads {
            Some(registers) => registers.fork_birth(&log.db).await.map_err(log_error)?.is_some(),
            None => {
                let options = &self.database.options;
                Archive::new(self.database.store.as_ref(), &options.domain, options.database).birth().await?.is_some()
            }
        };
        if !durable {
            return Err(super::restore::birth_evidence_missing());
        }
        Ok(())
    }

    pub(super) async fn keep_rolled_evidence(&self, epoch: super::AppendAuthority) -> Result<()> {
        let seat = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let stand = seat.stand();
        if stand.tail.is_empty() { return Ok(()); }
        let head = seat.log.head().await.map_err(log_error)?;
        for (segment, next_segment) in stand.tail.iter().zip(stand.tail.iter().skip(1).chain(std::iter::once(&stand.segment))) {
            let end = next_segment.genesis.predecessor_end();
            self.keep_segment_evidence(epoch, &seat.log, &head, segment, end).await?;
        }
        Ok(())
    }

    pub(super) async fn keep_full_evidence_packs(
        &self, epoch: super::AppendAuthority, through: Lsn,
    ) -> Result<()> {
        let seat = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let segment = seat.segment();
        if through.0.saturating_sub(segment.genesis.predecessor_end().0) < PACK_RECORDS { return Ok(()); }
        let head = seat.log.head().await.map_err(log_error)?;
        self.keep_evidence(epoch, &seat.log, &head, &segment, through, false).await
    }

    pub(super) async fn keep_segment_evidence(
        &self, epoch: super::AppendAuthority, log: &DatabaseLog, head: &Versioned<Head>, segment: &SegmentRef, through: Lsn,
    ) -> Result<()> {
        self.keep_evidence(epoch, log, head, segment, through, true).await?;
        self.ensure_durable_fork_birth(epoch, log, segment, through).await
    }

    async fn keep_evidence(
        &self, epoch: super::AppendAuthority, log: &DatabaseLog, head: &Versioned<Head>,
        segment: &SegmentRef, through: Lsn, closed: bool,
    ) -> Result<()> {
        if through < segment.genesis.base { return Ok(()); }
        let floor = RestorableFloor::from_head(head).map_err(log_error)?;
        if through.0 < floor.position { return Ok(()); }
        let options = &self.database.options;
        let archive = Archive::new(self.database.store.as_ref(), &options.domain, options.database);
        let Some(first) = archive.first_unarchived(archive_range(segment, through)).await? else { return Ok(()); };
        let mut first = Lsn(first);
        while first <= through {
            let target = Lsn(first.0.saturating_add(PACK_RECORDS - 1));
            if !closed && target > through { break; }
            let seals = pack_seals(log, segment, Lsn(first.0 - 1), target.min(through), through).await?;
            let last = seals.last().ok_or_else(invalid_evidence)?.last;
            let mut at = first;
            let mut openings = Vec::new();
            'records: loop {
                let max = (last.0 - at.0 + 1).min(ARCHIVE_PAGE as u64) as usize;
                let page = log.segments.read(segment, at, max).await.map_err(log_error)?;
                if page.records.is_empty() { return Err(invalid_evidence()); }
                for (position, record) in page.records {
                    if position != at { return Err(invalid_evidence()); }
                    let opening = StoredFrame::opening(&record.bytes)?;
                    if opening.commitment()? != record.plain_commit { return Err(invalid_evidence()); }
                    openings.push(opening);
                    if at == last { break 'records; }
                    at = next(at)?;
                }
            }
            let birth = first == segment.genesis.base && self.birth_segment(segment);
            if birth != openings.first().is_some_and(|frame| frame.header.birth().is_some()) { return Err(invalid_evidence()); }
            let bytes = seal_pack::encode(&segment.genesis, &seals, &openings)?;
            let publication = self.database.flush_read().publications_under(epoch).publication();
            let range = SegmentRange { first: first.0, last: last.0, segment: segment.id.0 };
            let pack = archive.keep(publication.store.as_ref(), range, bytes).await?;
            publication.keys.publish().await?;
            archive.repair_pack_name(&pack, options.units.keys(), &publication.keys).await?;
            archive.publish(pack).await?;
            if last == through { break; }
            first = next(last)?;
        }
        Ok(())
    }

    pub async fn puncture_parked_records(&self, log: &DatabaseLog, segment: &SegmentRef, coverage: &logkeeper_contract::Checkpoint) -> Result<()> {
        let roots = self.database.options.domain_storage.parent_roots();
        logkeeper_contract::admit_drop(log.head_reads.as_ref(), log.segments.as_ref(), segment, coverage, log.verifier.as_ref(), roots.as_ref())
            .await.map_err(log_error)?;
        self.puncture_segment_records(log, segment, coverage.through, coverage).await
    }

    pub(super) async fn puncture_segment_records(
        &self, log: &DatabaseLog, segment: &SegmentRef, through: Lsn, coverage: &logkeeper_contract::Checkpoint,
    ) -> Result<()> {
        use rtdb_fold_persisted::placed_roots::{ColdRoot, object_at};
        use rtdb_log::segment_log::commitment::StoredFrame;
        use rtdb_reclaim::collection::placed::uncertified;

        if segment.genesis.base > through { return Ok(()); }
        self.require_durable_fork_birth(log, segment).await?;
        let database = self.database.options.database;
        let image = object_at(self.database.store.as_ref(), database, coverage.through).await?;
        if log.database() != database || logkeeper_contract::root_digest(&image.root) != coverage.root {
            return Err(uncertified());
        }
        let ColdRoot::Root(root) = image.decode()? else { return Err(uncertified()); };
        let checkpoint = (root.root_publish.through.0, root.root_publish.root);
        let registry = self.database.options.domain_storage.placed_reclaim(database)?;
        let clip = registry.authorize_clip(segment.genesis.base.0, through.0, checkpoint, coverage.last_masking.0).await?;
        let Some(first) = clip.first() else { return Ok(()); };
        let mut next = Lsn(first);
        let mut batch = None::<logkeeper_contract::PlainBatch>;
        while next <= through {
            let page = log.segments.read(segment, next, ARCHIVE_PAGE).await.map_err(log_error)?;
            if page.records.is_empty() { return Err(invalid_evidence()); }
            for (at, record) in page.records {
                if at != next || at > through { return Err(invalid_evidence()); }
                if batch.as_ref().is_none_or(|batch| !batch.seal.holds(at)) {
                    batch = Some(log.segments.plain_batch(segment, at).await.map_err(log_error)?);
                }
                let stored = StoredFrame::decode(&record.bytes)?;
                let name = rtdb_unit_store::record_payload::record_object(database, stored.opening.header.address(at)?)?;
                let seal = rtdb_unit_store::unit::UnitHeader::parse(&name, stored.ciphertext)?.seal;
                if !clip.permits_puncture(at.0, seal, stored.opening.header.digest()) { return Err(uncertified()); }
                if !clip.excludes_from_puncture(at.0) {
                    self.database.db_log.puncture_frame(at, &record, segment, batch.as_ref().expect("batch holding the record was read")).await?;
                }
                next = rtdb_log::segment_log::next(at)?;
            }
        }
        let head = log.head().await.map_err(log_error)?;
        let floor = RestorableFloor::from_head(&head).map_err(log_error)?;
        registry.complete_clip(clip, floor.position).await
    }

}

async fn pack_seals(log: &DatabaseLog, segment: &SegmentRef, mut after: Lsn, target: Lsn, through: Lsn) -> Result<Vec<BatchSeal>> {
    let mut seals = Vec::new();
    while after < target {
        let max = (target.0 - after.0) as usize;
        let mut page = log.segments.seals_after(segment, after, max).await.map_err(log_error)?;
        if page.is_empty() {
            page.push(log.segments.seal_holding(segment, next(after)?).await.map_err(log_error)?);
        }
        for seal in page {
            if seal.previous_last != after || seal.last <= after || seal.last > through { return Err(invalid_evidence()); }
            after = seal.last;
            seals.push(seal);
            if after >= target { break; }
        }
    }
    Ok(seals)
}

pub(super) fn archive_range(segment: &SegmentRef, through: Lsn) -> SegmentRange {
    SegmentRange { first: segment.genesis.base.0, last: through.0, segment: segment.id.0 }
}

impl super::MultiDatabase {
    /// A recovered root can cover a prefix of a still-held segment. Index that prefix on takeover before serving.
    pub(super) async fn recover_archive_prefix(&mut self, opened: Lsn) -> Result<()> {
        let seat = self.db_log.seat().cloned().ok_or_else(rtdb_log::no_writer)?;
        let stand = seat.stand();
        let head = seat.log.head().await.map_err(log_error)?;
        let floor = RestorableFloor::from_head(&head).map_err(log_error)?;
        for (segment, next_segment) in stand.tail.iter().zip(stand.tail.iter().skip(1).chain(std::iter::once(&stand.segment))) {
            let end = next_segment.genesis.predecessor_end();
            let through = opened.min(end);
            if segment.genesis.base > through || end.0 < floor.position { continue; }
            let archive = Archive::new(self.store.as_ref(), &self.options.domain, self.options.database);
            let Some(first) = archive.first_unarchived(archive_range(segment, through)).await? else { continue; };
            let mut next = Lsn(first);
            while next <= through {
                let page = seat.log.segments.read(segment, next, ARCHIVE_PAGE).await.map_err(log_error)?;
                let start = next;
                for (at, record) in page.records.into_iter().take_while(|(at, _)| *at <= through) {
                    if at != next { return Err(invalid_evidence()); }
                    let digest = rtdb_log::segment_log::commitment::frame_evidence(&record.bytes)?.0;
                    self.seat.health.ready_mut().ok_or_else(rtdb_log::no_writer)?.index_frame(at, digest);
                    next = rtdb_log::segment_log::next(at)?;
                }
                if next == start { return Err(invalid_evidence()); }
            }
        }
        Ok(())
    }
}
