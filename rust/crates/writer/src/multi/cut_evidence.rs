use logkeeper_contract::{BatchSeal, Lsn, Refusal, SegmentRef};
use rtdb_keys::storage::seal_archive::{Archive, SegmentRange};
use rtdb_types::seal_pack::{self, malformed as invalid_evidence};
use rtdb_log::{DatabaseLog, log_error};
use rtdb_types::writer_seal::WriterSeal;
use rtdb_types::{Anomaly, AnomalyCategory, CUT_UNSEALABLE, Result};
use uuid::Uuid;

use super::pipeline::WriteView;

const ARCHIVE_PAGE: usize = 128;

/// Reads an Exact cut from its segment pack.
pub async fn read_kept_cut(
    store: &dyn rtdb_keys::storage::ObjectStore, domain: &str, database: Uuid, at: Lsn,
) -> Result<Option<([u8; 32], WriterSeal)>> {
    Archive::new(store, domain, database).cut(at.0).await
}

impl WriteView<'_> {
    /// Reads a retained frame's stable digest and original seal.
    /// `None` means the frame committed and its seal is pending.
    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<([u8; 32], WriterSeal)>> {
        self.cut_evidence(position, None).await
    }

    pub(super) async fn cut_evidence(&self, position: u64, parked: Option<&DatabaseLog>) -> Result<Option<([u8; 32], WriterSeal)>> {
        let state = self.database.state();
        let at = Lsn(position);
        if (at < state.log_floor || self.database.db_log.seat().is_none())
            && let Some(kept) = self.kept_cut(position).await?
        {
            return Ok(Some(kept));
        }
        if at > state.head {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/basis-unretained", "The requested cut is not applied here"));
        }
        let inherited_through = state.transactions.head().meta.lineage().birth_edge().map_or(0, |edge| edge.predecessor.through.0);
        let committed = at.0 > inherited_through;
        let holding = match (self.cut_segment(at).await?, parked) {
            (None, Some(log)) => log.segment_holding(at).await.map_err(log_error)?.map(|segment| (log, segment)),
            (holding, _) => holding,
        };
        if let Some((log, segment)) = holding.filter(|(log, segment)| segment.genesis.db == log.db) {
            let batch = Self::original_batch_seal(log, &segment, at).await?;
            if batch.is_some() || !committed {
                match log.reads.read(&segment, at, 1).await {
                    Ok(page) => match page.records.into_iter().next().filter(|(found, _)| *found == at) {
                        Some((_, frame)) => match batch {
                            Some(batch) => {
                                let digest = self.frame_digest(at, &frame.bytes)?;
                                return Ok(Some((digest, WriterSeal { genesis: segment.genesis, seal: Some(batch) })));
                            }
                            None => return Ok(None),
                        },
                        None if batch.is_some() => return Err(invalid_evidence()),
                        None => {}
                    },
                    Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => {}
                    Err(error) => return Err(log_error(error)),
                }
            }
        }
        // A drop can publish the pack while a read of its segment is in flight.
        if let Some(kept) = self.kept_cut(position).await? {
            return Ok(Some(kept));
        }
        if committed { return Ok(None); }
        // A retained frame whose segment is gone has an archive entry before reclamation releases the key.
        Err(Anomaly::new(AnomalyCategory::NotFound, CUT_UNSEALABLE, "The cut has no committed frame in this database's log")
            .with_context("position", position.into()))
    }

    pub(super) async fn kept_cut(&self, position: u64) -> Result<Option<([u8; 32], WriterSeal)>> {
        let options = &self.database.options;
        read_kept_cut(self.database.store.as_ref(), &options.domain, options.database, Lsn(position)).await
    }

    /// The seal originally stored with the append. A re-sign can change the signed commit watermark.
    pub(super) async fn original_cut_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        let at = Lsn(position);
        if at < self.database.state().log_floor
            && let Some((_, seal)) = self.kept_cut(position).await?
        {
            return Ok(Some(seal));
        }
        if let Some((log, segment)) = self.cut_segment(at).await?
            && let Some(seal) = Self::original_batch_seal(log, &segment, at).await?
        {
            return Ok(Some(WriterSeal { genesis: segment.genesis, seal: Some(seal) }));
        }
        Ok(self.kept_cut(position).await?.map(|(_, seal)| seal))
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
        match log.reads.seal_holding(segment, at).await {
            Ok(seal) => Ok(Some(seal)),
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => Ok(None),
            Err(error) => Err(log_error(error)),
        }
    }

    fn birth_segment(&self, segment: &SegmentRef) -> bool {
        self.database.state().transactions.head().meta.lineage().birth_edge()
            .is_some_and(|edge| edge.predecessor.through.0.checked_add(1) == Some(segment.genesis.base.0))
    }

    /// A retry uses the immutable pack even after the keepers discard the segment.
    pub(super) async fn keep_segment_evidence(&self, epoch: super::WriterEpoch, log: &DatabaseLog, segment: &SegmentRef, through: Lsn) -> Result<()> {
        if through < segment.genesis.base { return Ok(()); }
        let options = &self.database.options;
        let range = archive_range(segment, through);
        let archive = Archive::new(self.database.store.as_ref(), &options.domain, options.database);
        let birth = self.birth_segment(segment);
        if (!birth && through.0 < archive.floor().await?) || archive.contains(range).await? { return Ok(()); }
        let digests = self.database.state().frame_digests(segment.genesis.base, through).ok_or_else(invalid_evidence)?;
        let mut after = segment.genesis.predecessor_end();
        let mut seals = Vec::new();
        while after < through {
            let page = match log.reads.seals_after(segment, after, ARCHIVE_PAGE).await {
                Ok(page) => page,
                // The pack may have landed between the first lookup and this read.
                Err(Refusal::Punctured) if archive.contains(range).await? => return Ok(()),
                Err(error) => return Err(log_error(error)),
            };
            after = page.last().map(|seal| seal.last).filter(|last| *last > after && *last <= through)
                .ok_or_else(invalid_evidence)?;
            seals.extend(page);
        }
        let frame = if birth {
            let at = segment.genesis.base;
            let (_, frame) = log.reads.read(segment, at, 1).await.map_err(log_error)?.records.into_iter().next()
                .filter(|(found, _)| *found == at).ok_or_else(invalid_evidence)?;
            use rtdb_tx::log_entry::RecordLog as _;
            if !matches!(self.database.db_log.decode(at, &frame.bytes)?.record, rtdb_format::db_log::Record::Forked { .. }) {
                return Err(invalid_evidence());
            }
            Some(frame.bytes)
        } else {
            None
        };
        let bytes = seal_pack::encode_with_birth(&segment.genesis, &seals, digests, frame.as_deref())?;
        let publication = self.database.flush_read().publications_under(epoch).publication();
        archive.keep(publication.store.as_ref(), range, bytes).await?;
        publication.keys.publish().await?;
        Ok(())
    }
}

pub(super) fn archive_range(segment: &SegmentRef, through: Lsn) -> SegmentRange {
    SegmentRange { first: segment.genesis.base.0, last: through.0, segment: segment.id.0 }
}

impl super::MultiDatabase {
    /// A recovered root can cover a prefix of a still-held segment. Index that prefix on takeover before serving.
    pub(super) async fn recover_archive_prefix(&mut self, opened: Lsn) -> Result<()> {
        let seat = self.db_log.seat().cloned().ok_or_else(rtdb_log::no_writer)?;
        let stand = seat.stand();
        for (segment, next_segment) in stand.tail.iter().zip(stand.tail.iter().skip(1).chain(std::iter::once(&stand.segment))) {
            let end = next_segment.genesis.predecessor_end();
            let through = opened.min(end);
            let mut next = segment.genesis.base;
            if next > through { continue; }
            let archive = Archive::new(self.store.as_ref(), &self.options.domain, self.options.database);
            let birth = self.write_view().birth_segment(segment);
            if archive.contains(archive_range(segment, end)).await? || (!birth && end.0 < archive.floor().await?) { continue; }
            while next <= through {
                let page = seat.log.reads.read(segment, next, ARCHIVE_PAGE).await.map_err(log_error)?;
                let start = next;
                for (at, record) in page.records.into_iter().take_while(|(at, _)| *at <= through) {
                    if at != next { return Err(invalid_evidence()); }
                    let digest = rtdb_tx::log_entry::frame_evidence(&record.bytes)?.0;
                    self.committed.as_mut().ok_or_else(rtdb_log::no_writer)?.index_frame(at, digest);
                    next = rtdb_log::db_log::next(at)?;
                }
                if next == start { return Err(invalid_evidence()); }
            }
        }
        Ok(())
    }
}
