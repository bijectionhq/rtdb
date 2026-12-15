use rtdb_unit_store::unit_store::UnitStore;
use std::sync::Arc;

use logkeeper_contract::{BatchSeal, Digest32, Lsn, Refusal, SegmentGenesis, SegmentId, chain_base};
use rtdb_reclaim_ledger::seal_archive::Archive;
use rtdb_log::{DatabaseLog, log_error, segment_continuity::SegmentContinuation};
use rtdb_value::coord::Version;
use rtdb_history::writer_evidence::VerifiedSeal;
use rtdb_fold_persisted::history::evidence::{archived_birth, archived_frame, live_frame};
use {rtdb_value::error::Anomaly, rtdb_log::{sealed_frame::{SealedBirth, SealedFrame, SealedFrames, SealedRestore}, writer_seal::WriterSeal}};

pub struct SealHistory {
    store: Arc<UnitStore>,
    domain: String,
}

pub enum HistoryStart {
    After(WriterSeal),
    Genesis { segment: SegmentId, chain: Digest32, position: Lsn },
}

#[derive(Debug)]
pub enum HistoryError {
    Retired(u64),
    Undone(rtdb_history::lineage::RestoreMark),
    /// The database left the pool read: the route's pool and generation (round 28 G3).
    Moved { pool: rtdb_store::register::Pool, route_generation: crate::records::RouteGeneration },
    Unsealable,
    Discontinuous,
    Read(Anomaly),
}

pub enum ChainEnd {
    More(Version),
    Birth,
    Floor(crate::floor_evidence::FloorEvidence),
    /// The oldest entry's predecessor is `F′`, the first version of a loss successor's own line, which its signed `SucceedsLoss`
    /// birth places and no `Restored` frame holds (SHARD-v2 R60 RV2): the chain ends at that birth.
    Succession(SealedBirth),
}

/// What a restore's predecessor version names (SHARD-v2 R60 RV2, engine audit A9): the signed opening of a `Restored` at its own
/// home LSN, resolved through the retained restore index, or a loss successor's signed birth, whose first version it is.
pub enum Predecessor {
    Restored(SealedRestore),
    Succession(SealedBirth),
}

pub struct RestoreChainPage {
    pub entries: Vec<SealedRestore>,
    pub end: ChainEnd,
}

impl From<Anomaly> for HistoryError {
    fn from(error: Anomaly) -> Self { Self::Read(error) }
}

impl SealHistory {
    pub fn new(store: Arc<UnitStore>, domain: String) -> Self {
        Self { store, domain }
    }

    /// The unit store the history and the lineage manifests are read from.
    pub fn store(&self) -> &UnitStore { &self.store }

    pub(crate) async fn kept_frame(&self, log: &DatabaseLog, at: Lsn) -> rtdb_value::error::Result<Option<SealedFrame>> {
        Ok(archived_frame(self.store.as_ref(), &self.domain, log.database(), at, log.verifier.replication()).await?
            .filter(|frame| frame.witness.genesis.db.same_database(&log.db)))
    }

    pub fn archive(&self, log: &DatabaseLog) -> Archive<'_> {
        Archive::new(self.store.as_ref(), &self.domain, log.database(), log.verifier.replication())
    }

    pub(crate) async fn kept_birth(&self, log: &DatabaseLog) -> rtdb_value::error::Result<Option<SealedBirth>> {
        Ok(self.kept_any_birth(log).await?.filter(SealedBirth::is_forked))
    }

    pub async fn kept_any_birth(&self, log: &DatabaseLog) -> rtdb_value::error::Result<Option<SealedBirth>> {
        archived_birth(&self.archive(log), |db| db.same_database(&log.db)).await
    }

    pub async fn page(
        &self, log: &DatabaseLog, start: HistoryStart, through: Lsn, max: usize,
    ) -> Result<Vec<SealedFrames>, HistoryError> {
        let database = rtdb_log::log_address::database(&log.db);
        let archive = Archive::new(self.store.as_ref(), &self.domain, database, log.verifier.replication());
        let at = match &start {
            HistoryStart::After(after) => batch(after)?.last,
            HistoryStart::Genesis { position, .. } => *position,
        };
        self.check_head(log, &start, at, through).await?;
        let page = Self::read_page(&archive, log, &start, at, through, max).await;
        self.check_head(log, &start, at, through).await?;
        page
    }

    pub async fn restore_chain(
        &self, log: &DatabaseLog, registers: &crate::registers::Registers, here: (&rtdb_store::register::Cell, &rtdb_store::register::Pool),
        from_marker: Option<u64>, max: usize,
    ) -> Result<RestoreChainPage, HistoryError> {
        let observed = log.observe_head().await.map_err(log_error)?;
        log.check_head(&observed.head.value).map_err(log_error)?;
        if observed.head.pool != log.db.pool {
            let end = observed.head.value.recorded();
                let (cell, pool) = here;
                let db = rtdb_store::register::Db(rtdb_log::log_address::database(&log.db));
                return Err(match registers.control_records().departure(cell, pool, db).await.map_err(HistoryError::Read)? {
                    crate::records::Departure::Moved(route) => {
                        HistoryError::Moved { pool: route.pool, route_generation: route.generation }
                    }
                    crate::records::Departure::Gone => HistoryError::Retired(end.0),
                });
        }
        match &observed.head.value {
            logkeeper_contract::Head::End { end, .. } => return Err(HistoryError::Retired(end.0)),
            _ => {}
        }
        let floor = rtdb_log::restorable_floor::RestorableFloor::from_head(&observed.head).map_err(log_error)?;
        let last = observed.last_restore(&log.db)?;
        let mut current = match from_marker {
            None => match &last {
                Some(last) => Some(last.marker_version()),
                None => return Ok(RestoreChainPage { entries: Vec::new(), end: ChainEnd::Birth }),
            },
            Some(0) => return Err(HistoryError::Discontinuous),
            Some(marker) => {
                if marker < floor.position {
                    let evidence = crate::floor_evidence::restorable_floor(log, &observed, Some(self)).await?;
                    return Ok(RestoreChainPage { entries: Vec::new(), end: ChainEnd::Floor(evidence) });
                }
                let marker = Version(marker);
                if last.as_ref().is_none_or(|last| marker > last.marker_version()) {
                    return Err(HistoryError::Unsealable);
                }
                Some(marker)
            }
        };
        let mut entries = Vec::new();
        let mut newer = None;
        while let Some(marker) = current {
            if marker < Version(floor.position) {
                let evidence = crate::floor_evidence::restorable_floor(log, &observed, Some(self)).await?;
                return Ok(RestoreChainPage { entries, end: ChainEnd::Floor(evidence) });
            }
            if entries.len() >= max {
                return Ok(RestoreChainPage { entries, end: ChainEnd::More(marker) });
            }
            let entry = if let Some(head_last) = last.as_ref().filter(|entry| entry.marker_version() == marker) {
                head_last.clone()
            } else {
                match self.predecessor(log, marker).await? {
                    Predecessor::Restored(entry) => entry,
                    Predecessor::Succession(birth) => return Ok(RestoreChainPage { entries, end: ChainEnd::Succession(birth) }),
                }
            };
            if newer.is_some_and(|newer| entry.marker_position() >= newer) {
                return Err(HistoryError::Discontinuous);
            }
            newer = Some(entry.marker_position());
            current = entry.previous_marker();
            entries.push(entry);
        }
        Ok(RestoreChainPage { entries, end: ChainEnd::Birth })
    }

    /// What `version`, a restore's predecessor, names (SHARD-v2 R60 RV2, engine audit A9): the signed opening of the `Restored` the
    /// retained restore index resolves it to, at its own home LSN, or, where none is indexed, the database's signed birth when that
    /// birth is a loss successor whose signed first version is `version`. Anything else is unsealable.
    pub async fn predecessor(&self, log: &DatabaseLog, version: Version) -> Result<Predecessor, HistoryError> {
        if let Some(restore) = rtdb_reclaim_ledger::receipt_seals::restore_marker(self.store.as_ref(), &self.domain, &log.db, version, log.facts()).await? {
            return Ok(Predecessor::Restored(restore));
        }
        if let Some(birth) = self.kept_any_birth(log).await? {
            let opening = birth.frame.verify(&birth.witness, birth.witness.genesis.base)?;
            if log.facts().succession_first(&opening)? == Some(version) {
                return Ok(Predecessor::Succession(birth));
            }
        }
        Err(HistoryError::Unsealable)
    }

    async fn read_page(
        archive: &Archive<'_>, log: &DatabaseLog, start: &HistoryStart, mut at: Lsn, through: Lsn, max: usize,
    ) -> Result<Vec<SealedFrames>, HistoryError> {
        if at > through { return Err(HistoryError::Discontinuous); }
        let (mut after, genesis) = match start {
            HistoryStart::After(after) => {
                Self::check_anchor(archive, log, after).await?;
                (Some(after.clone()), None)
            }
            HistoryStart::Genesis { segment, chain, position } => {
                (None, Some(Self::check_genesis(archive, log, *segment, *chain, *position).await?))
            }
        };
        let mut result = Vec::new();
        while at < through && result.len() < max {
            let count = max - result.len();
            let kept = archive.seals_after(at, through, count).await?;
            let next = if kept.is_empty() {
                let read = Self::live_seals(log, at, count).await?;
                if read.is_empty() {
                    // A roll can publish the pack and remove its key during the keeper read.
                    archive.seals_after(at, through, count).await?
                } else {
                    read
                }
            } else {
                kept
            };
            if next.is_empty() { return Err(HistoryError::Unsealable); }
            for seal in next {
                let signed = batch(&seal.witness)?;
                let linked = match &after {
                    Some(after) => links(log, after, &seal.witness)?,
                    None => genesis.as_ref() == Some(&seal.witness.genesis)
                        && signed.previous_last == at && signed.previous == chain_base(seal.witness.genesis.id()),
                };
                if !linked { return Err(HistoryError::Discontinuous); }
                at = signed.last;
                after = Some(seal.witness.clone());
                result.push(seal);
                if at >= through { return Ok(result); }
            }
        }
        Ok(result)
    }

    async fn check_genesis(
        archive: &Archive<'_>, log: &DatabaseLog, segment: SegmentId, chain: Digest32, position: Lsn,
    ) -> Result<SegmentGenesis, HistoryError> {
        let first = Lsn(position.0.checked_add(1).ok_or(HistoryError::Discontinuous)?);
        let matches = |genesis: &SegmentGenesis| genesis.db.same_database(&log.db) && genesis.well_formed()
            && genesis.base == first && genesis.id() == segment && chain_base(genesis.id()) == chain;
        let archived = || async {
            Ok::<_, Anomaly>(archive.seals_after(position, first, 1).await?.pop().map(|entry| entry.witness.genesis))
        };
        if let Some(genesis) = archived().await? {
            return matches(&genesis).then_some(genesis).ok_or(HistoryError::Discontinuous);
        }
        if let Some(live) = log.segment_holding(first).await.map_err(log_error)?
            && matches(&live.genesis)
        {
            return Ok(live.genesis);
        }
        archived().await?.filter(matches).ok_or(HistoryError::Discontinuous)
    }

    async fn check_anchor(archive: &Archive<'_>, log: &DatabaseLog, after: &WriterSeal) -> Result<(), HistoryError> {
        let at = batch(after)?.last;
        if !after.genesis.db.same_database(&log.db) || !after.genesis.well_formed() {
            return Err(HistoryError::Discontinuous);
        }
        let held = match archive.cut(at).await? {
            Some(cut) => Some(cut.witness),
            None => match log.seal_holding(at).await {
                Ok(Some((genesis, seal))) => Some(WriterSeal { genesis, seal: Some(seal) }),
                Ok(None) | Err(Refusal::NotFound) => archive.cut(at).await?.map(|cut| cut.witness),
                Err(error) => return Err(log_error(error).into()),
            },
        };
        let held = held.ok_or(HistoryError::Unsealable)?;
        if held.genesis != after.genesis || !batch(after)?.reseals(batch(&held)?) {
            return Err(HistoryError::Discontinuous);
        }
        Ok(())
    }

    async fn live_seals(log: &DatabaseLog, after: Lsn, max: usize) -> Result<Vec<SealedFrames>, HistoryError> {
        let next = Lsn(after.0.checked_add(1).ok_or(HistoryError::Unsealable)?);
        let Some(segment) = log.segment_holding(next).await.map_err(log_error)? else { return Ok(Vec::new()); };
        let seals = match log.segments.seals_after(&segment, after, max).await {
            Ok(seals) => seals,
            Err(Refusal::NotFound | Refusal::Trimmed { .. } | Refusal::Punctured) => return Ok(Vec::new()),
            Err(error) => return Err(log_error(error).into()),
        };
        let mut result = Vec::with_capacity(seals.len());
        for seal in seals {
            let at = Lsn(seal.previous_last.0.checked_add(1).ok_or(HistoryError::Discontinuous)?);
            let frames = match log.frame_batch(&segment, at).await {
                Ok(frames) => frames,
                Err(error) if error.category() == rtdb_value::error::AnomalyCategory::NotFound => break,
                Err(error) => return Err(error.into()),
            };
            if !frames.witness.seal.is_some_and(|held| held.reseals(&seal)) { return Err(HistoryError::Discontinuous); }
            result.push(frames);
        }
        Ok(result)
    }

    async fn check_head(&self, log: &DatabaseLog, start: &HistoryStart, at: Lsn, through: Lsn) -> Result<(), HistoryError> {
        let observed = log.observe_head().await.map_err(log_error)?;
        let floor = rtdb_log::restorable_floor::RestorableFloor::from_head(&observed.head).map_err(log_error)?;
        if floor.position > 0 {
            let boundary = crate::floor_evidence::exact_floor_frame(
                &rtdb_writer::runtime::VerifiedFloorFrames, log, &observed, Some(self), Version(floor.position),
            ).await?;
            let floor_lsn = boundary.position();
            if at < floor_lsn { return Err(HistoryError::Retired(floor_lsn.0)); }
        }
        if observed.last_restore(&log.db)?.is_none() {
            return Ok(());
        }
        let (first, genesis) = match *start {
            HistoryStart::Genesis { segment, chain, .. } if at != Lsn(0) && at < through => {
                (Some(Lsn(at.0 + 1)), Some((segment, chain)))
            }
            HistoryStart::Genesis { .. } => (None, None),
            HistoryStart::After(_) => ((at < through).then_some(at), None),
        };
        for boundary in first.into_iter().chain((first != Some(through)).then_some(through)).filter(|&boundary| boundary != Lsn(0)) {
            let frame = match live_frame(log, &observed, boundary).await? {
                Some(frame) => frame,
                None => self.kept_frame(log, boundary).await?.ok_or(HistoryError::Unsealable)?,
            };
            if frame.position()? != boundary || !frame.witness.genesis.db.same_database(&log.db) {
                return Err(HistoryError::Discontinuous);
            }
            if first == Some(boundary) && let Some((segment, chain)) = genesis {
                let opened = &frame.witness.genesis;
                if opened.base != boundary || opened.id() != segment || chain_base(segment) != chain {
                    return Err(HistoryError::Discontinuous);
                }
            }
            let version = frame.checked_home_version(log.database().into(), boundary, log.facts())?;
            if let Some(mark) = observed.undone_restore(&log.db, version)? {
                return Err(HistoryError::Undone(mark));
            }
        }
        Ok(())
    }
}

fn batch(witness: &WriterSeal) -> Result<&BatchSeal, HistoryError> {
    let seal = witness.seal.as_ref().filter(|seal| seal.last > seal.previous_last)
        .ok_or(HistoryError::Discontinuous)?;
    VerifiedSeal::verify(&witness.genesis, seal).map_err(|_| HistoryError::Discontinuous)?;
    Ok(seal)
}

fn links(log: &DatabaseLog, prior: &WriterSeal, next: &WriterSeal) -> Result<bool, HistoryError> {
    if !next.genesis.db.same_database(&log.db) || !next.genesis.well_formed() || prior.genesis.feed_key != next.genesis.feed_key {
        return Ok(false);
    }
    let before = batch(prior)?;
    let seal = batch(next)?;
    if next.genesis == prior.genesis { return Ok(seal.links_onto(before)); }
    let genesis = &next.genesis;
    if genesis.predecessor_end() != before.last || seal.previous_last != before.last || seal.previous != chain_base(genesis.id()) {
        return Ok(false);
    }
    Ok(genesis.continuation_of(&prior.genesis, Some(before), Some(log.verifier.as_ref())).is_ok())
}
